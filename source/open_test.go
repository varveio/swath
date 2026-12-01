// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/s3"
)

// TestOpenRegistered: an s3:// address opens through the s3 package this
// test links, with source.Options reaching it.
func TestOpenRegistered(t *testing.T) {
	s3test.NoCredentials(t)
	endpoint := s3test.Bucket(t, []string{"a.txt"})
	ctx := context.Background()

	src, err := source.Open(ctx, "s3://"+s3test.Name+"/", source.Options{Endpoint: endpoint, PathStyle: true, Anonymous: true, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	page, err := src.Page(ctx, listing.PageRequest{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "a.txt" {
		t.Errorf("entries %v, want a.txt", page.Entries)
	}
}

// TestOpenUnlinked: a known scheme whose package the program does not
// import is ErrUnsupported, naming what is linked and the import to add.
func TestOpenUnlinked(t *testing.T) {
	_, err := source.Open(context.Background(), "gs://bkt", source.Options{})
	if !errors.Is(err, listing.ErrUnsupported) {
		t.Fatalf("err %v, want ErrUnsupported", err)
	}
	for _, want := range []string{"gs://", "compiled in: s3", `import _ "github.com/varveio/swath/source/gcs"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err %q does not say %q", err, want)
		}
	}
}

// TestOpenInvalid: an address of an unknown scheme, with a key prefix, an
// empty name, a query or fragment, or of the wrong shape is
// ErrInvalidRequest, whether or not its provider is linked.
func TestOpenInvalid(t *testing.T) {
	for _, address := range []string{
		"ftp://bkt",
		"bkt",
		"s3://bkt/logs/",
		"gs://bkt/a",
		"az://account",
		"az://account/container/logs",
		"gs://",
		"s3:///",
		"az:///container",
		"az://account/",
		"gs://bkt?userProject=p",
		"s3://bkt#frag",
	} {
		if _, err := source.Open(context.Background(), address, source.Options{}); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s: err %v, want ErrInvalidRequest", address, err)
		}
	}
}

func TestDescribeS3(t *testing.T) {
	s3test.NoCredentials(t)
	fake := s3test.Handler(s3test.Backend(t, nil))
	for _, tc := range []struct {
		name               string
		status             int
		region, wantRegion string
		wantErr            error
	}{
		{"region", http.StatusOK, "EU-WEST-2", "eu-west-2", nil},
		{"no region", http.StatusOK, "", "", nil},
		{"redirect", http.StatusMovedPermanently, "EU-WEST-2", "eu-west-2", nil},
		{"temporary redirect", http.StatusTemporaryRedirect, "EU-WEST-2", "eu-west-2", nil},
		{"permanent redirect", http.StatusPermanentRedirect, "EU-WEST-2", "eu-west-2", nil},
		{"unavailable", http.StatusServiceUnavailable, "", "", listing.ErrUnavailable},
		{"head unsupported", http.StatusMethodNotAllowed, "", "", nil},
		{"missing bucket", http.StatusNotFound, "", "", listing.ErrNotFound},
		{"denied", http.StatusForbidden, "EU-WEST-2", "", listing.ErrAuth},
		{"other failure", http.StatusBadRequest, "", "", listing.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if r.Method != http.MethodHead || r.URL.RequestURI() != "/"+s3test.Name {
					t.Errorf("request = %s %s, want HEAD /%s", r.Method, r.URL.RequestURI(), s3test.Name)
				}
				if tc.region != "" {
					w.Header().Set("X-Amz-Bucket-Region", tc.region)
				}
				switch tc.status {
				case http.StatusMovedPermanently, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
					w.Header().Set("Location", "/redirect-target")
				}
				if tc.status != http.StatusOK && (tc.status != http.StatusServiceUnavailable || n == 1) {
					w.WriteHeader(tc.status)
					return
				}
				fake.ServeHTTP(w, r)
			}))
			src, err := source.Open(t.Context(), "s3://"+s3test.Name, source.Options{
				Endpoint: endpoint, PathStyle: true, Anonymous: true, Region: "us-east-1",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()

			got, err := src.Describe(t.Context())
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("Describe error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil && (got.Location != tc.wantRegion || got.LocationKind != "" ||
				len(got.ExtraLocations) != 0 || got.RequestURL == nil ||
				got.RequestURL.Scheme+"://"+got.RequestURL.Host != endpoint) {
				t.Errorf("Describe = %+v, want location %q at %s with no kind or extra locations", got, tc.wantRegion, endpoint)
			}
			if n := calls.Load(); n != 1 {
				t.Errorf("S3 requests = %d, want 1", n)
			}
		})
	}
}
