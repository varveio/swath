// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"bytes"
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

	"github.com/varveio/swath/command"
	_ "github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"

	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
)

// cliOnly are the providers the command lists (a scheme internal/cli
// registers) that are not registered in source/ at all yet, each with the
// reason. Listing-only providers that register a source/<provider> package
// with Capabilities{List: true, Live: false} are verified directly by
// capability parity below, not listed here.
var cliOnly = map[string]string{}

// TestLiveParity: every provider the command lists is described by
// source.Protocols (once source/all is linked) or is in cliOnly.
//
// Per-capability parity:
//   - Capabilities.Live: opens by address through source.Open, and its store
//     is a live.Lister (which refresh needs).
//   - Capabilities.List && !Capabilities.Live: registered in source.Protocols
//     without a fake live.Lister stub (provider.Open == nil), returns
//     listing.ErrUnsupported from source.Open and source.RequestURL, and
//     round-trips through DecodeOptionValues and command.ListOptions.Connection.
//
// The local provider (the registry's empty scheme, local paths) has no
// address: source/local opens a directory the caller holds. Conversely every
// scheme the library registers is one the command lists, and every provider
// package under source/ is linked by source/all.
func TestLiveParity(t *testing.T) {
	s3test.NoCredentials(t)
	// Vercel takes its token from the environment and checks it against
	// the address's store ID ("parity") before any request.
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	// Opening sends nothing; any request still stays on this machine.
	store := httptest.NewServer(http.NotFoundHandler())
	defer store.Close()
	opts := source.Options{Endpoint: store.URL, Anonymous: true, S3: source.S3Options{Region: "us-east-1", PathStyle: true}}

	protocols := map[string]source.Protocol{}
	for _, p := range source.Protocols() {
		protocols[p.Scheme] = p
	}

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
		if reason, ok := cliOnly[scheme]; ok {
			src, err := openAddress(t, scheme, opts)
			if src != nil {
				src.Close()
			}
			_, linked := live.Lookup(scheme)
			if linked || !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("%s:// is in cliOnly (%s), but the library knows it (linked %t, source.Open error %v): wire it in full and remove its entry", scheme, reason, linked, err)
			}
			continue
		}
		p, ok := protocols[scheme]
		if !ok {
			t.Errorf("the command lists %s://, but source.Protocols does not include it with source/all linked; wire source/protocol.go, source/%s and source/all, or add it to cliOnly with the reason", scheme, scheme)
			continue
		}
		if !p.Capabilities.List {
			t.Errorf("%s:// is listed by the command, but Capabilities.List is false", scheme)
		}
		if p.Capabilities.Live {
			src, err := openAddress(t, scheme, opts)
			if err != nil {
				t.Errorf("%s:// has Capabilities.Live, but source.Open does not open it with source/all linked: %v", scheme, err)
				continue
			}
			lister(t, scheme+"://", src)
			continue
		}
		// Listing-only protocol: no live.Lister stub, clean ErrUnsupported, and
		// DecodeOptionValues + command.ListOptions.Connection round-trip.
		if p.Capabilities.Refresh {
			t.Errorf("%s:// has Capabilities.Live=false but Capabilities.Refresh=true", scheme)
		}
		prov, linked := live.Lookup(scheme)
		if !linked || prov.Open != nil || prov.RequestURL != nil {
			t.Errorf("%s:// is listing-only, want registered without live openers (linked=%t, Open=%t, RequestURL=%t)", scheme, linked, prov.Open != nil, prov.RequestURL != nil)
		}
		src, err := openAddress(t, scheme, opts)
		if src != nil {
			src.Close()
		}
		if src != nil || !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s:// is listing-only: source.Open returned (%v, %v), want (nil, ErrUnsupported)", scheme, src, err)
		}
		if _, err := source.RequestURL(t.Context(), scheme+"://parity", opts); !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s:// is listing-only: source.RequestURL returned %v, want ErrUnsupported", scheme, err)
		}
		verifyListingOnlyRoundTrip(t, scheme)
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
		p, ok := protocols[scheme]
		if !ok {
			t.Errorf("the library registers %s://, but source.Protocols does not include it; add it to source/protocol.go's protocols", scheme)
			continue
		}
		src, err := openAddress(t, scheme, opts)
		if p.Capabilities.Live {
			if err != nil {
				t.Errorf("the library registers %s:// with Capabilities.Live, but source.Open does not open it: %v", scheme, err)
				continue
			}
			src.Close()
		} else {
			if src != nil {
				src.Close()
			}
			if !errors.Is(err, listing.ErrUnsupported) {
				t.Errorf("the library registers listing-only %s://, but source.Open returned %v, want ErrUnsupported", scheme, err)
			}
		}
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

// verifyListingOnlyRoundTrip verifies that a listing-only protocol's options
// decode via DecodeOptionValues and list through command.ListOptions.Connection.
func verifyListingOnlyRoundTrip(t *testing.T, scheme string) {
	t.Helper()
	switch scheme {
	case "hdfs":
		t.Setenv("HDFS_DELEGATION_TOKEN", "")
		t.Setenv("HADOOP_USER_NAME", "parity")
		ns := hdfstest.New()
		ns.Add("/data/", "/data/a.txt")
		nn := ns.NameNode(t, 0)
		decoded, err := source.DecodeOptionValues("hdfs", map[string][]string{"namenode": {nn.URL}})
		if err != nil {
			t.Fatalf("hdfs DecodeOptionValues: %v", err)
		}
		var stdout, stderr bytes.Buffer
		r, err := command.List(t.Context(), command.ListOptions{
			Source:     "hdfs://parity/data/",
			Connection: &decoded,
			Format:     "tsv",
			Columns:    []string{"key"},
			NoHeader:   true,
			Stdout:     &stdout,
			Stderr:     &stderr,
		})
		if err != nil || !r.Complete {
			t.Fatalf("hdfs command.List with Connection: %+v, %v: %s", r, err, stderr.String())
		}
		if got, want := strings.Fields(stdout.String()), []string{"data/a.txt"}; !slices.Equal(got, want) {
			t.Errorf("hdfs listed %q, want %q", got, want)
		}
	default:
		t.Errorf("listing-only scheme %s:// has no round-trip check in verifyListingOnlyRoundTrip", scheme)
	}
}
