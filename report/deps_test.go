// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package report

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const (
	mod = "github.com/varveio/swath"
	pkg = mod + "/report"
)

// forbiddenPrefixes are dependency prefixes that package report must never link
// transitively: cloud SDKs, OAuth, flag parsing, importers, command plumbing,
// and provider implementations.
var forbiddenPrefixes = []string{
	"github.com/aws/",
	"cloud.google.com/",
	"github.com/Azure/",
	"google.golang.org/api/",
	"golang.org/x/oauth2",
	"github.com/spf13/pflag",
	mod + "/internal/importer",
	mod + "/internal/command",
	mod + "/internal/cli",
	mod + "/internal/registry",
	mod + "/internal/inventory",
	mod + "/internal/parquetout",
	mod + "/internal/textout",
	mod + "/internal/source/",
	"github.com/varveio/seekparquet/go/write",
}

// readerEdge are the packages outside parquet-go that may import it (via
// SeekParquet's reader).
var readerEdge = []string{
	"github.com/varveio/seekparquet/go",
	"github.com/varveio/seekparquet/go/internal/thriftcheck",
}

func deps(t *testing.T, target string) map[string][]string {
	t.Helper()
	out, err := exec.Command("go", "list", "-deps", "-f", `{{.ImportPath}}|{{join .Imports ","}}`, target).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			t.Fatalf("go list %s: %v\n%s", target, err, ee.Stderr)
		}
		t.Fatalf("go list %s: %v", target, err)
	}
	m := map[string][]string{}
	for _, line := range strings.Fields(string(out)) {
		path, imports, _ := strings.Cut(line, "|")
		m[path] = nil
		if imports != "" {
			m[path] = strings.Split(imports, ",")
		}
	}
	return m
}

// TestReportImports verifies that package report stays dependency-light: zero
// cloud SDKs, pflag, internal/importer, internal/command, or provider packages.
func TestReportImports(t *testing.T) {
	d := deps(t, pkg)
	for path, imports := range d {
		for _, prefix := range forbiddenPrefixes {
			if path == prefix || strings.HasPrefix(path, prefix) {
				t.Errorf("%s transitively links forbidden package %s", pkg, path)
			}
		}
		if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
			continue
		}
		for _, imp := range imports {
			if strings.HasPrefix(imp, "github.com/parquet-go/") {
				t.Errorf("%s links %s through %s, not through SeekParquet's reader", pkg, imp, path)
			}
		}
	}

	// Non-vacuity check: cmd/swath does link pflag, internal/command, and
	// internal/importer, so the walk would catch them if report pulled them in.
	swath := deps(t, mod+"/cmd/swath")
	for _, mustExist := range []string{
		"github.com/spf13/pflag",
		mod + "/internal/command",
		mod + "/internal/importer",
	} {
		if _, ok := swath[mustExist]; !ok {
			t.Errorf("non-vacuity check failed: cmd/swath does not link %s", mustExist)
		}
	}
}
