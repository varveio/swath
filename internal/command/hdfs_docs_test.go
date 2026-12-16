// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/shapes"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
)

// The provider page saves the named directory's subtree, its
// subdirectories' rows included, and nothing of a sibling sharing its
// name's start.
func TestDocsHDFSListing(t *testing.T) {
	ns := webhdfstest.New(t, 2)
	urls := ns.URLs()
	example := "swath list hdfs://mycluster/data/ --hdfs-namenode " + urls[0] + " --hdfs-namenode " + urls[1] + " -o inventory"
	docBlock(t, "sources/hdfs.md", "hdfs-prefix", "sh", example+"\n")

	t.Chdir(t.TempDir())
	t.Setenv(hdfs.UserEnv, "etl")
	ns.Put("/data/a", webhdfstest.File(3))
	ns.Put("/data/sub/b", webhdfstest.File(0))
	ns.Put("/data-old/c", webhdfstest.File(5))
	hdfs.CommandHTTPClient = ns.Client()
	t.Cleanup(func() { hdfs.CommandHTTPClient = nil })
	stderr := captureSyncStderr(t)
	if code := conclude(dispatch(t.Context(), strings.Fields(example)[1:], io.Discard)); code != 0 {
		t.Fatalf("example exited %d: %s", code, stderr)
	}
	line, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n")
	if !strings.HasPrefix(line, "complete: 3 entries, 3 B in ") {
		t.Fatalf("unexpected closing line %q", line)
	}
	keys, err := shapes.DatasetKeys("inventory")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"data/a", "data/sub/", "data/sub/b"}; !slices.Equal(keys, want) {
		t.Fatalf("saved keys %q, want %q", keys, want)
	}
	for _, r := range ns.Requests() {
		if r.Op != "JMX" && r.User != "etl" {
			t.Fatalf("request %+v not made as %s's user", r, hdfs.UserEnv)
		}
	}
}
