// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package examples

import (
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/docs/internal/manual"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// The SQL needs a real writer's versions part with two equal keys and times.
// Replay the repository's captured page into the binary, then run the displayed
// query and compare its whole CSV, including the interleaved delete marker.
func TestDocsVersionOrder(t *testing.T) {
	if runtime.GOOS != "linux" || os.Getenv("SWATH_REQUIRE_DOC_EXAMPLES") != "1" {
		return // DuckDB is supplied by the Linux docs tier.
	}
	page := docs.Path(t, "format/key-order.md")
	repo := filepath.Dir(docs.Path(t, "."))
	data := read(t, filepath.Join(repo, "internal/source/s3/client/testdata/versions/ties.xml"))
	endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.Query().Has("versions") {
			http.Error(w, "expected ListObjectVersions", http.StatusBadRequest)
			return
		}
		io.WriteString(w, data)
	}))
	dir := newFixture(t, "empty")
	bin := binary(t, repo)
	cmd := exec.CommandContext(t.Context(), bin, "list", "-q", "s3://bkt/.gitattributes", "--all-versions",
		"--anonymous", "--s3-region", "us-east-1", "--endpoint-url", endpoint, "--workers", "1", "-o", "versions")
	s3test.NoCredentials(t)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil || len(out) != 0 {
		t.Fatalf("write versions: %v, output %q", err, out)
	}

	body := read(t, page)
	_, fences, err := manual.Markdown(body)
	if err != nil {
		t.Fatal(err)
	}
	blocks := map[string]manual.Fence{}
	lines := strings.Split(body, "\n")
	for _, fence := range fences {
		blocks[generatedMarker(lines, fence)] = fence
	}
	query, rows := blocks["version-order"], blocks["version-rows"]
	if query.Body == "" || rows.Body == "" {
		t.Fatal("missing version query or expected rows")
	}
	execute(t, bin, dir, query, exampleCase{ID: "version-order", Stdout: rows.Body}, nil)
}
