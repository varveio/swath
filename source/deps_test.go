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

// TestLibraryImports: the library's packages (this one and the provider
// packages) link none of the command: no flags, no registry, no run
// pipeline, no writer, and parquet-go only through SeekParquet's reader.
// This package links no cloud SDK and no provider; a provider package
// links its own SDK.
func TestLibraryImports(t *testing.T) {
	for _, pkg := range []string{src, src + "/s3"} {
		d := deps(t, pkg)
		for _, c := range command {
			if _, ok := d[c]; ok {
				t.Errorf("%s links %s", pkg, c)
			}
		}
		for path, imports := range d {
			if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
				continue
			}
			for _, imp := range imports {
				if strings.HasPrefix(imp, "github.com/parquet-go/") {
					t.Errorf("%s links %s through %s, not through SeekParquet's reader", pkg, imp, path)
				}
			}
		}
	}

	core := deps(t, src)
	for path := range core {
		if strings.HasPrefix(path, mod+"/internal/source/") || strings.HasPrefix(path, src+"/") || slices.ContainsFunc(sdks, func(sdk string) bool { return strings.HasPrefix(path, sdk) }) {
			t.Errorf("%s links %s", src, path)
		}
	}
	// The walk sees what it looks for where it is linked (not vacuous).
	if _, ok := deps(t, src+"/s3")["github.com/aws/aws-sdk-go-v2/service/s3"]; !ok {
		t.Error("the walk does not see the S3 SDK in the s3 package")
	}
	swath := deps(t, mod+"/cmd/swath")
	for _, c := range command {
		if _, ok := swath[c]; !ok {
			t.Errorf("the walk does not see %s in cmd/swath", c)
		}
	}
}

// TestGCSImports: the gcs package links none of the command and
// parquet-go only through SeekParquet's reader; it links its own direct
// HTTP client (with oauth2) and no Google API/Storage/gRPC SDK or other
// provider's SDK, and the s3 package does not link Google's packages.
func TestGCSImports(t *testing.T) {
	gcs := deps(t, src+"/gcs")
	for _, c := range command {
		if _, ok := gcs[c]; ok {
			t.Errorf("%s/gcs links %s", src, c)
		}
	}
	for path, imports := range gcs {
		if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
			continue
		}
		for _, imp := range imports {
			if strings.HasPrefix(imp, "github.com/parquet-go/") {
				t.Errorf("%s/gcs links %s through %s, not through SeekParquet's reader", src, imp, path)
			}
		}
	}

	google := []string{"cloud.google.com/", "google.golang.org/api/"}
	disallowed := []string{
		"google.golang.org/api/",
		"cloud.google.com/go/storage",
		"google.golang.org/grpc",
		"github.com/aws/",
		"github.com/Azure/",
		mod + "/internal/source/s3",
		mod + "/internal/source/azblob",
		mod + "/internal/source/localfs",
	}
	for path := range gcs {
		if slices.ContainsFunc(disallowed, func(p string) bool { return strings.HasPrefix(path, p) }) {
			t.Errorf("%s/gcs links %s", src, path)
		}
	}
	for path := range deps(t, src+"/s3") {
		if slices.ContainsFunc(google, func(p string) bool { return strings.HasPrefix(path, p) }) || strings.HasPrefix(path, mod+"/internal/source/gcs") {
			t.Errorf("%s/s3 links %s", src, path)
		}
	}
	// The walk sees what it looks for where it is linked (not vacuous).
	for _, want := range []string{mod + "/internal/source/gcs/client", "golang.org/x/oauth2/google"} {
		if _, ok := gcs[want]; !ok {
			t.Errorf("the walk does not see %s in the gcs package", want)
		}
	}
}

// TestAzblobImports: the azblob package links none of the command, its
// parquet-go only through SeekParquet's reader, and of the cloud SDKs only
// Azure's; the s3 package links no Azure SDK.
func TestAzblobImports(t *testing.T) {
	const azure = "github.com/Azure/"
	d := deps(t, src+"/azblob")
	for _, c := range command {
		if _, ok := d[c]; ok {
			t.Errorf("%s/azblob links %s", src, c)
		}
	}
	for path, imports := range d {
		if !strings.HasPrefix(path, azure) && slices.ContainsFunc(sdks, func(sdk string) bool { return strings.HasPrefix(path, sdk) }) {
			t.Errorf("%s/azblob links %s", src, path)
		}
		if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
			continue
		}
		for _, imp := range imports {
			if strings.HasPrefix(imp, "github.com/parquet-go/") {
				t.Errorf("%s/azblob links %s through %s, not through SeekParquet's reader", src, imp, path)
			}
		}
	}
	if _, ok := d["github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"]; !ok {
		t.Error("the walk does not see the Azure SDK in the azblob package")
	}
	for path := range deps(t, src+"/s3") {
		if strings.HasPrefix(path, azure) || strings.HasPrefix(path, mod+"/internal/source/azblob") {
			t.Errorf("%s/s3 links %s", src, path)
		}
	}
}

// TestVercelImports: the vercel package links none of the command, its
// parquet-go only through SeekParquet's reader, no cloud SDK and no other
// provider; the s3 package does not link it.
func TestVercelImports(t *testing.T) {
	d := deps(t, src+"/vercel")
	for _, c := range command {
		if _, ok := d[c]; ok {
			t.Errorf("%s/vercel links %s", src, c)
		}
	}
	others := []string{mod + "/internal/source/s3", mod + "/internal/source/gcs", mod + "/internal/source/azblob", mod + "/internal/source/localfs"}
	for path, imports := range d {
		if slices.ContainsFunc(sdks, func(sdk string) bool { return strings.HasPrefix(path, sdk) }) ||
			slices.ContainsFunc(others, func(p string) bool { return strings.HasPrefix(path, p) }) {
			t.Errorf("%s/vercel links %s", src, path)
		}
		if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
			continue
		}
		for _, imp := range imports {
			if strings.HasPrefix(imp, "github.com/parquet-go/") {
				t.Errorf("%s/vercel links %s through %s, not through SeekParquet's reader", src, imp, path)
			}
		}
	}
	// The walk sees what it looks for where it is linked (not vacuous).
	if _, ok := d[mod+"/internal/source/vercel/client"]; !ok {
		t.Error("the walk does not see the Vercel client in the vercel package")
	}
	for path := range deps(t, src+"/s3") {
		if strings.HasPrefix(path, mod+"/internal/source/vercel") {
			t.Errorf("%s/s3 links %s", src, path)
		}
	}
}

// TestHDFSImports: the hdfs package links none of the command, no cloud
// SDK and no other provider; the s3 package does not link it.
func TestHDFSImports(t *testing.T) {
	d := deps(t, src+"/hdfs")
	for _, c := range command {
		if _, ok := d[c]; ok {
			t.Errorf("%s/hdfs links %s", src, c)
		}
	}
	others := []string{mod + "/internal/source/s3", mod + "/internal/source/gcs", mod + "/internal/source/azblob", mod + "/internal/source/vercel", mod + "/internal/source/localfs", mod + "/internal/importer"}
	for path := range d {
		if slices.ContainsFunc(sdks, func(sdk string) bool { return strings.HasPrefix(path, sdk) }) ||
			slices.ContainsFunc(others, func(p string) bool { return strings.HasPrefix(path, p) }) {
			t.Errorf("%s/hdfs links %s", src, path)
		}
	}
	// The walk sees what it looks for where it is linked (not vacuous).
	if _, ok := d[mod+"/internal/source/hdfs/webhdfs"]; !ok {
		t.Error("the walk does not see the WebHDFS client in the hdfs package")
	}
	for path := range deps(t, src+"/s3") {
		if strings.HasPrefix(path, mod+"/internal/source/hdfs") {
			t.Errorf("%s/s3 links %s", src, path)
		}
	}
}

// TestLocalImports: the local source links none of the command (no flags,
// registry, run pipeline or writer), no cloud SDK, and parquet-go only
// through SeekParquet's reader, which the local schema reaches.
func TestLocalImports(t *testing.T) {
	d := deps(t, src+"/local")
	for _, c := range command {
		if _, ok := d[c]; ok {
			t.Errorf("%s/local links %s", src, c)
		}
	}
	for path, imports := range d {
		if slices.ContainsFunc(sdks, func(sdk string) bool { return strings.HasPrefix(path, sdk) }) {
			t.Errorf("%s/local links %s", src, path)
		}
		if strings.HasPrefix(path, "github.com/parquet-go/") || slices.Contains(readerEdge, path) {
			continue
		}
		for _, imp := range imports {
			if strings.HasPrefix(imp, "github.com/parquet-go/") {
				t.Errorf("%s/local links %s through %s, not through SeekParquet's reader", src, imp, path)
			}
		}
	}
	// The walk sees what it looks for where it is linked (not vacuous).
	if _, ok := d[mod+"/internal/source/localfs"]; !ok {
		t.Error("the walk does not see the local provider in the local package")
	}
}

// TestAddressableImports: the providers source.Open reaches are the ones a
// program imports. A program of source and source/s3 links no Google or
// Azure SDK (the s3 package imports source); source/all links all three
// SDKs, the Vercel client and the WebHDFS client, and none of the command.
func TestAddressableImports(t *testing.T) {
	for path := range deps(t, src+"/s3") {
		if slices.ContainsFunc([]string{"cloud.google.com/", "google.golang.org/api/", "github.com/Azure/"}, func(p string) bool { return strings.HasPrefix(path, p) }) {
			t.Errorf("source and source/s3 link %s", path)
		}
	}

	all := deps(t, src+"/all")
	for _, pkg := range []string{"github.com/aws/aws-sdk-go-v2/service/s3", mod + "/internal/source/gcs/client", "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container",
		mod + "/internal/source/vercel/client", mod + "/internal/source/hdfs/webhdfs"} {
		if _, ok := all[pkg]; !ok {
			t.Errorf("%s/all does not link %s", src, pkg)
		}
	}
	for _, c := range command {
		if _, ok := all[c]; ok {
			t.Errorf("%s/all links %s", src, c)
		}
	}
}
