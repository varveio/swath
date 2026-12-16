// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
)

// TestDocsCounters keeps the HDFS table in docs/internals/counters.md
// generated from the counters HDFS adds to the folder walk's: run with
// UPDATE=1 to rewrite it.
func TestDocsCounters(t *testing.T) {
	path := docs.Path(t, "internals/counters.md")
	doc, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const begin, end = "<!-- hdfs:begin -->\n", "<!-- hdfs:end -->"
	s := string(doc)
	i, j := strings.Index(s, begin), strings.Index(s, end)
	if i < 0 || j < i {
		t.Fatal("counters.md lacks the hdfs markers")
	}
	s = s[:i+len(begin)] + counters.Markdown(slices.Concat(webhdfs.Counters, counterDefs)) + s[j:]
	if s == string(doc) {
		return
	}
	if os.Getenv("UPDATE") != "" {
		if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatal("docs/internals/counters.md is stale; run UPDATE=1 go test ./internal/source/hdfs -run TestDocsCounters")
}
