// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/reader/listing"
	store "github.com/varveio/swath/source"
)

// TestListAzureRefuseHNS: by default an account whose Get Account
// Information reports a hierarchical namespace is listed (#702); with
// AzureRefuseHNS (--azure-refuse-hns) it is refused as unsupported at
// admission, as v0.5.0-rc.1 refused it, and the run writes no output.
func TestListAzureRefuseHNS(t *testing.T) {
	r := azblobtest.Serve(t, []string{"a", "b"}, azblobtest.HNS())
	src := "az://" + r.Account + "/" + r.Container
	ep := strings.TrimSuffix(r.Endpoint, "/"+r.Account)

	var stdout bytes.Buffer
	res, err := List(context.Background(), ListOptions{Source: src, Connection: &store.Options{Endpoint: ep, Anonymous: true}, Workers: 2,
		Format: "tsv", Columns: []string{"key"}, NoHeader: true, Stdout: &stdout})
	if err != nil || res.Status != ListCompleted || stdout.String() != "a\nb\n" {
		t.Fatalf("default: %+v %v, rows %q; want the account listed", res, err, stdout.String())
	}

	out := filepath.Join(t.TempDir(), "ds")
	var stderr bytes.Buffer
	res, err = List(context.Background(), ListOptions{Source: src, Connection: &store.Options{Endpoint: ep, Anonymous: true, Azure: store.AzureOptions{RefuseHNS: true}}, Workers: 2,
		Output: out, Stderr: &stderr})
	want := ListResult{Status: ListFailed, Class: "refused", Cause: "unsupported", ExitCode: 2}
	if res != want || !errors.Is(err, listing.ErrNotFlat) || !errors.Is(err, source.ErrUnsupported) || !strings.Contains(stderr.String(), "has a hierarchical namespace (account information); only flat accounts are listed") {
		t.Fatalf("AzureRefuseHNS: %+v %v, stderr %q; want %+v, source.ErrUnsupported", res, err, stderr.String(), want)
	}
	if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused run made its output: %v", err)
	}
}

// TestListAzureRecordsNamespace: a dataset's manifest has the namespace the
// account told, in each spelling the format documents, and no namespace
// where only AssumeFlat says the account is flat.
func TestListAzureRecordsNamespace(t *testing.T) {
	silent := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("restype") != "account" {
				h.ServeHTTP(w, r)
			}
		})
	}
	account, container := "acct", "c"
	flat := azblobtest.Serve(t, []string{"a/b"})
	tree := azblobtest.Serve(t, []string{"a/b"}, azblobtest.HNS())
	quiet := httptest.NewServer(silent(azblobtest.Handler(azblobtest.NewStore([]string{"a/b"}), account, container)))
	defer quiet.Close()

	for _, c := range []struct {
		name, source, endpoint string
		assume                 bool
		want                   string // source as the manifest has it
	}{
		{"flat", "az://" + flat.Account + "/" + flat.Container, strings.TrimSuffix(flat.Endpoint, "/"+flat.Account), false, `"namespace": "flat"`},
		{"hierarchical", "az://" + tree.Account + "/" + tree.Container, strings.TrimSuffix(tree.Endpoint, "/"+tree.Account), true, `"namespace": "hierarchical"`},
		{"assumed", "az://" + account + "/" + container, quiet.URL, true, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "ds")
			var stderr bytes.Buffer
			res, err := List(context.Background(), ListOptions{Source: c.source, Workers: 2, Output: out, Stderr: &stderr,
				Connection: &store.Options{Endpoint: c.endpoint, Anonymous: true, Azure: store.AzureOptions{AssumeFlat: c.assume}}})
			if err != nil || res.Status != ListCompleted {
				t.Fatalf("%+v %v, stderr %q", res, err, stderr.String())
			}

			manifest, err := os.ReadFile(filepath.Join(out, "manifest.json"))
			if err != nil {
				t.Fatal(err)
			}
			if has := strings.Contains(string(manifest), `"namespace"`); has != (c.want != "") || !strings.Contains(string(manifest), c.want) {
				t.Fatalf("want %q in the manifest: %s", c.want, manifest)
			}
		})
	}
}
