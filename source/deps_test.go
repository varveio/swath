// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const (
	mod = "github.com/varveio/swath"
	src = mod + "/source"
)

// command is what swath's command is built from and no library package may
// link: the flag package, the scheme registry and the command's
// composition, the run pipeline, and the writers, SeekParquet's Parquet
// writer among them.
var command = []string{
	"github.com/spf13/pflag",
	mod + "/internal/cli",
	mod + "/internal/registry",
	mod + "/internal/inventory",
	mod + "/internal/parquetout",
	mod + "/internal/textout",
	"github.com/varveio/seekparquet/go/write",
}

// readerEdge are the packages outside parquet-go that may import it: the
// reader SeekParquet reads datasets with, which the providers' schemas
// reach (internal/schema → reader).
var readerEdge = []string{
	"github.com/varveio/seekparquet/go",
	"github.com/varveio/seekparquet/go/internal/thriftcheck",
}

// sdks are the cloud SDKs' import path prefixes.
var sdks = []string{"github.com/aws/", "cloud.google.com/", "github.com/Azure/", "google.golang.org/api/"}

// deps is pkg and every package it imports, transitively (non-test files,
// this platform's build), each with its own imports.
func deps(t *testing.T, pkg string) map[string][]string {
	t.Helper()
	out, err := exec.Command("go", "list", "-deps", "-f", `{{.ImportPath}}|{{join .Imports ","}}`, pkg).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			t.Fatalf("go list %s: %v\n%s", pkg, err, ee.Stderr)
		}
		t.Fatalf("go list %s: %v", pkg, err)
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

// TestLibraryImports: the library's packages link none of the command (no
// flags, no registry, no run pipeline, no writer) and parquet-go only
// through SeekParquet's reader. This package links no cloud SDK and no
// provider, and a provider package only its own SDK, if it uses one, and
// its own provider; source/all links every one. The walk sees what it
// looks for where it is linked (links): it is not vacuous.
func TestLibraryImports(t *testing.T) {
	const provider = mod + "/internal/source/"
	for _, c := range []struct {
		pkg     string
		links   []string
		forbids []string // import path prefixes
	}{
		{src, nil, append([]string{provider, src + "/"}, sdks...)},
		{src + "/s3", []string{"github.com/aws/aws-sdk-go-v2/service/s3"},
			[]string{"cloud.google.com/", "google.golang.org/api/", "github.com/Azure/", provider + "gcs", provider + "azblob", provider + "vercel"}},
		// gcs has its own HTTP client, with oauth2 and no Google API, Storage
		// or gRPC SDK.
		{src + "/gcs", []string{provider + "gcs/client", "golang.org/x/oauth2/google"},
			[]string{"google.golang.org/api/", "cloud.google.com/go/storage", "google.golang.org/grpc", "github.com/aws/", "github.com/Azure/",
				provider + "s3", provider + "azblob", provider + "localfs"}},
		{src + "/azblob", []string{"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"},
			[]string{"github.com/aws/", "cloud.google.com/", "google.golang.org/api/"}},
		{src + "/vercel", []string{provider + "vercel/client"},
			append([]string{provider + "s3", provider + "gcs", provider + "azblob", provider + "localfs"}, sdks...)},
		{src + "/hdfs", []string{mod + "/internal/live"}, append([]string{provider}, sdks...)},
		{src + "/local", []string{provider + "localfs"}, sdks},
		{src + "/all", []string{"github.com/aws/aws-sdk-go-v2/service/s3", provider + "gcs/client",
			"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container", provider + "vercel/client", src + "/hdfs"}, nil},
	} {
		d := deps(t, c.pkg)
		for _, want := range c.links {
			if _, ok := d[want]; !ok {
				t.Errorf("%s does not link %s", c.pkg, want)
			}
		}
		for path, imports := range d {
			if slices.Contains(command, path) || slices.ContainsFunc(c.forbids, func(p string) bool { return strings.HasPrefix(path, p) }) {
				t.Errorf("%s links %s", c.pkg, path)
			}
			if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
				continue
			}
			for _, imp := range imports {
				if strings.HasPrefix(imp, "github.com/parquet-go/") {
					t.Errorf("%s links %s through %s, not through SeekParquet's reader", c.pkg, imp, path)
				}
			}
		}
	}

	swath := deps(t, mod+"/cmd/swath")
	for _, c := range command {
		if _, ok := swath[c]; !ok {
			t.Errorf("the walk does not see %s in cmd/swath", c)
		}
	}
}
