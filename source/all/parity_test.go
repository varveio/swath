// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"errors"
	"go/build"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	_ "github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"

	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
)

// cliOnly are the providers the command lists (a scheme internal/cli
// registers) that the live library does not open yet, each with the
// reason. A provider leaves this list in the change that gives it its
// source/<provider> package, its address in source.Open, its import in
// source/all and its live.Lister; TestLiveParity fails while an entry
// outlives that change.
var cliOnly = map[string]string{
	"hdfs": "a listing alone so far: refreshing one directory of a namespace needs its block pool, which WebHDFS does not state",
}

// TestLiveParity: every provider the command lists is one the live
// library opens, or is in cliOnly. A scheme's provider opens by address
// through source.Open once source/all is linked (source/protocol.go knows the
// address, source/all imports the package that registers it), and its
// store is a live.Lister, which refresh needs. The local provider (the
// registry's empty scheme, local paths) has no address: source/local
// opens a directory the caller holds. Conversely every scheme the library
// registers is one the command lists, and opens by address, and every
// provider package under source/ is linked by source/all.
func TestLiveParity(t *testing.T) {
	s3test.NoCredentials(t)
	// Vercel takes its token from the environment and checks it against
	// the address's store ID ("parity") before any request.
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	// Opening sends nothing; any request still stays on this machine.
	store := httptest.NewServer(http.NotFoundHandler())
	defer store.Close()
	opts := source.Options{Endpoint: store.URL, Anonymous: true, S3: source.S3Options{Region: "us-east-1", PathStyle: true}}

	var commandSchemes []string
	for _, f := range registry.Factories() {
		commandSchemes = append(commandSchemes, f.Scheme)
	}
	if !slices.Contains(commandSchemes, "") || !slices.Contains(commandSchemes, "s3") {
		t.Fatalf("the registry holds %q, not the command's providers", commandSchemes)
	}

	for _, scheme := range commandSchemes {
		if scheme == "" {
			lister(t, "the local provider", openLocal(t))
			continue
		}
		src, err := openAddress(t, scheme, opts)
		if reason, ok := cliOnly[scheme]; ok {
			if src != nil {
				src.Close()
			}
			_, linked := live.Lookup(scheme)
			if linked || !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("%s:// is in cliOnly (%s), but the library knows it (linked %t, source.Open error %v): wire it in full and remove its entry", scheme, reason, linked, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("the command lists %s://, but source.Open does not open it with source/all linked: %v; wire source/protocol.go, source/all and internal/live, or add it to cliOnly with the reason", scheme, err)
			continue
		}
		lister(t, scheme+"://", src)
	}
	for scheme := range cliOnly {
		if !slices.Contains(commandSchemes, scheme) {
			t.Errorf("cliOnly names %s://, which the command does not list: remove its entry", scheme)
		}
	}

	for _, scheme := range live.Schemes() {
		if !slices.Contains(commandSchemes, scheme) {
			t.Errorf("the library registers %s://, which the command does not list", scheme)
		}
		src, err := openAddress(t, scheme, opts)
		if err != nil {
			t.Errorf("the library registers %s://, but source.Open does not open it: %v; add it to source/protocol.go's protocols", scheme, err)
			continue
		}
		src.Close()
	}

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("no caller")
	}
	dir := filepath.Dir(file)
	all, err := build.ImportDir(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Dir(dir))
	if err != nil {
		t.Fatal(err)
	}
	var seen int
	for _, e := range entries {
		// source/all itself, and source/local, which opens a held
		// directory rather than an address.
		if !e.IsDir() || e.Name() == "all" || e.Name() == "local" {
			continue
		}
		if _, err := build.ImportDir(filepath.Join(filepath.Dir(dir), e.Name()), 0); err != nil {
			continue // no package of non-test files
		}
		seen++
		if pkg := "github.com/varveio/swath/source/" + e.Name(); !slices.Contains(all.Imports, pkg) {
			t.Errorf("source/all does not import %s", pkg)
		}
	}
	if seen == 0 {
		t.Error("the walk of source/ sees no provider package")
	}
}

// openAddress opens a location of scheme through source.Open: one, two
// or three path segments, as many as the scheme's address takes. An
// address source.Open does not know, or with another number of segments,
// is listing.ErrInvalidRequest; the last one tried is returned.
func openAddress(t *testing.T, scheme string, opts source.Options) (*source.Source, error) {
	t.Helper()
	// A Vercel address names a store ID, store_ followed by the ID.
	segment := "parity/"
	if scheme == "vercel" {
		segment = "store_parity/"
	}
	var err error
	for segments := 1; segments <= 3; segments++ {
		address := scheme + "://" + strings.TrimSuffix(strings.Repeat(segment, segments), "/")
		var src *source.Source
		src, err = source.Open(t.Context(), address, opts)
		if !errors.Is(err, listing.ErrInvalidRequest) {
			return src, err
		}
	}
	return nil, err
}

// openLocal opens a temporary directory holding an empty file at each of
// keys through source/local.
func openLocal(t *testing.T, keys ...string) *source.Source {
	t.Helper()
	// OpenDirectory follows no link, and macOS's temporary directory is
	// under one (/var is /private/var).
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		p := filepath.Join(dir, filepath.FromSlash(k))
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := local.OpenDirectory(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	src, err := local.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	return src
}

// lister checks that the store src answers from is a live.Lister, and
// closes src.
func lister(t *testing.T, name string, src *source.Source) {
	t.Helper()
	defer src.Close()
	if _, ok := (*live.Source)(src).Store().(live.Lister); !ok {
		t.Errorf("%s's live store is not a live.Lister: refresh cannot list it", name)
	}
}
